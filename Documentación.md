# GroupsApp — Sistema de Mensajería Distribuida

**Informe técnico del proyecto**

---

**Asignatura:** SI3007 Sistemas Distribuidos
**Semestre:** 2026-1
**Universidad:** EAFIT
**Profesor:** (Profesor)
**Fecha de entrega:** 26 de abril de 2026

**Integrantes:**
- Santiago `[código]`
- Alejandra `[código]`

---

## Tabla de contenido

1. [Resumen ejecutivo](#1-resumen-ejecutivo)
2. [Introducción y contexto](#2-introducción-y-contexto)
3. [Arquitectura del sistema](#3-arquitectura-del-sistema)
4. [Modelo de datos](#4-modelo-de-datos)
5. [Comunicaciones remotas](#5-comunicaciones-remotas)
6. [Otros aspectos del sistema distribuido](#6-otros-aspectos-del-sistema-distribuido)
7. [Despliegue](#7-despliegue)
8. [Pruebas](#8-pruebas)
9. [Conclusiones y trabajo futuro](#9-conclusiones-y-trabajo-futuro)
10. [Referencias](#10-referencias)

---

## 1. Resumen ejecutivo

GroupsApp es un sistema de mensajería instantánea diseñado para permitir la comunicación de usuarios a través de grupos, canales temáticos y mensajes directos. La aplicación se construye sobre una arquitectura monolítica modular en Spring Boot 3, complementada con dos servicios auxiliares independientes que materializan los tres tipos de comunicación remota requeridos por la asignatura: REST sobre HTTP/JSON para la API pública, gRPC sobre HTTP/2 con Protobuf para verificación de presencia entre servicios internos, y mensajería asíncrona vía Amazon SQS para la propagación de eventos de dominio hacia un consumidor de notificaciones escrito en Python.

El sistema se despliega en AWS sobre una instancia EC2 que orquesta los servicios mediante Docker Compose, mientras se apoya en servicios gestionados (PaaS) para los componentes que se benefician de externalización: Amazon RDS para la base de datos relacional, Amazon S3 para almacenamiento binario y Amazon SQS como broker de mensajería. La separación de responsabilidades aplica el patrón Database per Service: el monolito utiliza PostgreSQL en RDS, el servicio de presencia mantiene su propia base H2 embebida, y los archivos viven en S3 bajo el patrón Strategy con dos implementaciones intercambiables según el perfil de Spring activo.

En términos de calidad, el proyecto incorpora autenticación con JWT y BCrypt, validación de entrada en todos los endpoints, manejo centralizado de excepciones, observabilidad con Micrometer + Prometheus + Grafana, documentación automática con OpenAPI/Swagger, y pruebas funcionales con Postman. La arquitectura se diseñó con criterio de evolución horizontal, dejando documentado el camino hacia un escenario productivo con balanceador, autoescalado y replicación multi-AZ.

---

## 2. Introducción y contexto

### 2.1. Problema que resuelve

La comunicación dentro de comunidades académicas, equipos de trabajo o grupos sociales requiere una plataforma que permita organizar conversaciones por temas, mantener discusiones tanto públicas como privadas, y entregar mensajes de manera confiable incluso cuando el destinatario no se encuentra conectado. GroupsApp aborda este problema combinando los modelos clásicos de chat 1-a-1 con la organización por grupos y canales propia de plataformas como Slack o Discord, en una arquitectura simple, escalable y desplegable en infraestructura cloud estándar.

### 2.2. Alcance del proyecto

El proyecto cubre el diseño, la implementación y el despliegue en AWS de un backend completo de mensajería con sus componentes auxiliares. Incluye:

- API REST versionada (`/api/v1/*`) para todas las operaciones del cliente.
- Servicio gRPC interno para gestión de presencia de usuarios (online/offline).
- Productor y consumidor de eventos asíncronos sobre Amazon SQS.
- Almacenamiento binario en S3 mediante el patrón Strategy.
- Autenticación basada en JWT con persistencia segura de credenciales.
- Documentación interactiva de la API con Swagger UI.
- Configuración por perfiles (`local` y `aws`) para soportar tanto el desarrollo en máquina del estudiante como el despliegue productivo.

Queda fuera del alcance la implementación completa del frontend en producción y el despliegue con HTTPS/TLS, ambos documentados como trabajo futuro en la sección 9.

### 2.3. Requisitos funcionales

| ID | Requisito |
|----|-----------|
| RF-01 | Registro de usuarios con username, email y contraseña; login con generación de JWT; logout con cambio de estado de presencia. |
| RF-02 | Creación de grupos con tipo público, privado o restringido; búsqueda de grupos públicos por nombre. |
| RF-03 | Gestión de membresía: unirse, salir, listar miembros, agregar miembros con control de roles (OWNER, ADMIN, MEMBER). |
| RF-04 | Gestión de canales dentro de un grupo, con soporte para canales de solo lectura. |
| RF-05 | Envío y recepción de mensajes en canales y mensajes directos entre usuarios. |
| RF-06 | Carga y descarga de archivos adjuntos en mensajes, con metadatos persistidos y contenido en almacenamiento externo. |
| RF-07 | Indicador de entrega y lectura por destinatario (`deliveredAt`, `readAt`). |
| RF-08 | Notificación asíncrona post-publicación de cada mensaje hacia un consumidor externo. |

### 2.4. Requisitos no funcionales

| Atributo | Decisión de diseño |
|----------|--------------------|
| **Escalabilidad** | Arquitectura preparada para escalado horizontal: servicios sin estado, base de datos externalizada, broker de mensajes desacoplado, almacenamiento de archivos en servicio gestionado. |
| **Disponibilidad** | Servicios gestionados (RDS, S3, SQS) con SLA respaldado por AWS. La instancia EC2 representa un único punto de fallo, mitigable en producción real con un Auto Scaling Group. |
| **Seguridad** | Autenticación JWT con expiración de 24 horas, hashing BCrypt para contraseñas, Security Groups restrictivos, cifrado en reposo SSE-S3, sin credenciales hardcodeadas (uso de IAM Role en EC2). |
| **Mantenibilidad** | Separación por capas (controller / service / repository), inyección por constructor, perfiles de Spring para entornos, documentación generada automáticamente con OpenAPI. |
| **Observabilidad** | Métricas de aplicación expuestas vía Spring Boot Actuator y consumidas por Prometheus; visualización en Grafana con dashboard estándar para Spring Boot. |
| **Portabilidad** | Todos los servicios del proyecto se empaquetan como imágenes Docker, lo que permite mover el despliegue entre proveedores cloud con mínima intervención. |

---

## 3. Arquitectura del sistema

### 3.1. Visión general

GroupsApp adopta una **arquitectura monolítica modular complementada con dos servicios auxiliares fuera del proceso principal**. Esta es una decisión consciente: ni microservicios puros (cuyo costo de coordinación supera el beneficio en un proyecto de 10 días con dos personas), ni un monolito cerrado (que no permitiría demostrar comunicación gRPC ni MOM). El resultado es una arquitectura híbrida que cumple con la rúbrica de la asignatura sin sacrificar coherencia ni mantenibilidad.

El sistema completo corre detrás de una única dirección IP pública (Elastic IP) en una instancia EC2, donde Docker Compose orquesta los siguientes contenedores:

```
                                Internet
                                   │
                                   │ HTTP :80
                                   ▼
                         ┌──────────────────────┐
                         │ Elastic IP (AWS)     │
                         └──────────┬───────────┘
                                    │
                                    ▼
       ┌──────────────────────────────────────────────────────┐
       │   EC2 t3.small  (us-east-1)                          │
       │   Amazon Linux 2023                                  │
       │   IAM Role: LabRole                                  │
       │                                                      │
       │   Docker Compose orquestando:                        │
       │   ┌──────────────────────────────────────────────┐  │
       │   │ nginx (reverse proxy, :80)                    │ │
       │   ├──────────────────────────────────────────────┤  │
       │   │ groupsapp-monolito (Spring Boot 3.2 / Java 17)│ │
       │   │   REST en :8080, métricas en /actuator        │ │
       │   ├──────────────────────────────────────────────┤  │
       │   │ presence-service (Spring Boot + gRPC server)  │ │
       │   │   gRPC en :9090, H2 embebido                  │ │
       │   ├──────────────────────────────────────────────┤  │
       │   │ notifications-consumer (Python 3.13 + boto3)  │ │
       │   │   Sin puerto expuesto, long polling SQS       │ │
       │   ├──────────────────────────────────────────────┤  │
       │   │ prometheus + grafana (observabilidad)         │ │
       │   └──────────────────────────────────────────────┘  │
       └────────┬────────────────┬─────────────────┬─────────┘
                │                │                 │
        JDBC :5432            S3 SDK            SQS SDK
                │                │                 │
                ▼                ▼                 ▼
       ┌────────────────┐ ┌─────────────────┐ ┌────────────────────────┐
       │ RDS PostgreSQL │ │  S3 Bucket      │ │ SQS Queue              │
       │ db.t3.micro    │ │ groupsapp-files │ │ groupsapp-events       │
       │ Subnet privada │ │ SSE-S3 cifrado  │ │ us-east-1              │
       └────────────────┘ └─────────────────┘ └────────────────────────┘
```

> **`[Figura 1: Diagrama de arquitectura desplegada en AWS — descrito en ASCII arriba; en la versión final del informe se incluirá un diagrama gráfico equivalente generado con draw.io o similar]`**

### Diagrama de arquitectura

<img width="2451" height="888" alt="Diagrama Arquitectura sistema distribuido-Página-1" src="https://github.com/user-attachments/assets/197f1cc2-e9f6-4f62-a8d0-ec0eb4aea3d0" />

### 3.2. Componentes y justificación

**Monolito Spring Boot (`groupsapp-monolito`).** Implementa toda la lógica de negocio: autenticación, grupos, canales, mensajes y archivos. Está organizado en capas (controller → service → repository) y expone una API REST versionada bajo `/api/v1/*`. Usa Spring Security con un filtro JWT propio, JPA/Hibernate sobre PostgreSQL, y Spring WebSocket con STOMP para comunicación bidireccional con clientes que necesiten tiempo real. El monolito actúa además como **cliente gRPC** del presence-service y como **productor SQS** de eventos de dominio.

**Presence Service (`presence-service`).** Servicio independiente que gestiona el estado online/offline de los usuarios. Se diseñó como servicio aparte del monolito por dos razones técnicas. Primero, **demuestra comunicación gRPC real** entre dos procesos distintos, no llamadas internas dentro del mismo JVM. Segundo, **sigue el patrón Database per Service**: el estado de presencia es información volátil de alta cadencia que no necesita las garantías ACID del PostgreSQL principal, por lo que se almacena en una H2 embebida en memoria. Si el servicio se reinicia, los estados se resetean y se reconstruyen al siguiente login de cada usuario, lo cual es comportamiento aceptable para presencia.

**Notifications Consumer (`notifications-consumer`).** Servicio en Python con `boto3` que hace long polling sobre la cola SQS y procesa eventos `message.created` simulando el envío de notificaciones push. Se eligió Python deliberadamente para demostrar **políglotismo controlado**: el monolito y el presence-service son Java, pero el consumer es Python porque las librerías de mensajería de AWS son maduras en ambos lenguajes y nada obliga a que un consumer comparta tecnología con su productor — esa es justamente una de las virtudes de los sistemas basados en mensajes.

**Nginx como reverse proxy.** Es la única puerta de entrada desde Internet. Esto cumple varios propósitos: (1) oculta el puerto 8080 del monolito, reduciendo la superficie de ataque; (2) deja preparada la capa donde más adelante se agregará terminación TLS, rate limiting y balanceo de carga sin tocar el código del monolito; (3) actúa como punto de extensión natural cuando el sistema crezca a múltiples instancias del monolito detrás de un balanceador.

**Prometheus + Grafana.** Stack de observabilidad estándar. El monolito expone métricas en `/actuator/prometheus` mediante Micrometer; Prometheus las recolecta cada 15 segundos y Grafana las visualiza usando el dashboard de comunidad ID 19004 (Spring Boot Statistics), que cubre métricas de JVM, HTTP, pool de conexiones JDBC y latencias de endpoints.

### 3.3. IaaS vs PaaS — la decisión central de la arquitectura

Una de las decisiones más importantes del proyecto fue **dónde poner la frontera entre IaaS y PaaS**. La regla que se aplicó es directa:

> *Cuando un componente puede beneficiarse de ser gestionado por el proveedor, se usa PaaS. Cuando se necesita control total sobre el entorno de ejecución, se usa IaaS.*

Esta es la asignación resultante:

| Componente | Modelo | Servicio AWS | Justificación |
|-----------|--------|--------------|---------------|
| Cómputo | **IaaS** | EC2 (`t3.small`) | Se necesita control total sobre el sistema operativo, el runtime de Docker y la configuración de red para orquestar múltiples contenedores con políticas específicas. |
| Base de datos relacional | **PaaS** | RDS PostgreSQL | Backups automáticos, parches de seguridad, alta disponibilidad opcional (Multi-AZ), y sobre todo: no es valor diferencial del proyecto operar PostgreSQL manualmente. |
| Almacenamiento binario | **PaaS** | S3 | Durabilidad de 11 nueves, escalabilidad ilimitada de facto, cifrado en reposo nativo (SSE-S3) y costo bajo. Operar un servidor de archivos propio sería un anti-patrón. |
| Mensajería | **PaaS** | SQS | Broker totalmente gestionado, escalable horizontalmente, con semántica at-least-once, dead-letter queues y retención configurable. Operar un Kafka o RabbitMQ propio agregaría costo operativo sin ganancia funcional para este caso. |
| Registro de imágenes | **PaaS** | ECR | Registro privado integrado con IAM, sin necesidad de mantener un Docker Registry propio. |

Esta combinación maximiza el valor entregado por línea de código escrita: todo el esfuerzo del equipo se concentra en la lógica de aplicación y en la integración entre servicios, no en operar infraestructura genérica que ya está resuelta por AWS.

### 3.4. Decisiones de diseño y tradeoffs

**Por qué SQS y no Kafka.** Kafka es superior en throughput, retención larga y patrones de event sourcing. SQS gana en simplicidad operativa, integración nativa con AWS y costo. Para los volúmenes de mensajes del proyecto (eventos `message.created` de un chat), SQS sobra y no introduce la carga operativa de mantener un cluster de brokers. La elección habría sido distinta si el caso de uso requiriera replay histórico de eventos o transmisiones de muy alto volumen.

**Por qué un solo nodo EC2 en lugar de EKS o ECS.** EKS implica gestión de un control plane Kubernetes y al menos dos nodos worker para ser realista, lo que excede el presupuesto del Learner Lab. ECS Fargate es más simple pero igualmente más costoso y oculta partes del entorno que se quería mostrar al profesor. Una sola EC2 con Docker Compose es la forma más directa de demostrar orquestación de contenedores con control total. El costo de esta decisión es la falta de alta disponibilidad, que se documenta como mitigación inmediata en producción real (sección 9).

**Por qué RDS Single-AZ.** Multi-AZ duplica el costo del RDS al mantener una réplica síncrona en otra zona de disponibilidad. Para un proyecto académico con presupuesto de Learner Lab, Single-AZ es la elección correcta. En producción real, un sistema de mensajería es claramente un caso para Multi-AZ por la criticidad de no perder mensajes, y así está documentado.

**Por qué monolito + dos servicios y no microservicios puros.** Una arquitectura de microservicios reales habría requerido al menos 5-6 servicios separados (auth, groups, channels, messages, files, presence), cada uno con su base de datos, su pipeline de despliegue, y mecanismos de coordinación entre ellos (transacciones distribuidas, Saga, etc.). En 10 días con dos personas eso no se construye con calidad. La decisión fue concentrar la lógica de negocio en un monolito bien estructurado por paquetes (`controller`, `service`, `repository`, `model`, `events`, `storage`, `grpc`, `config`, `security`) y separar fuera del proceso solamente lo que aporta valor pedagógico y técnico real: un servicio gRPC y un consumidor MOM en otro lenguaje.

**Por qué HTTP plano y no HTTPS.** Implementar TLS requiere o bien un certificado válido de Let's Encrypt apuntando a un dominio propio (que el Learner Lab no permite registrar), o bien un certificado autofirmado que rompe la mayoría de clientes. Por tiempo, se optó por dejar HTTP en la demo y documentar la migración a HTTPS como prioridad inmediata para producción.

---

## 4. Modelo de datos

### 4.1. Diagrama entidad-relación

El sistema mantiene tres almacenes de datos distintos, cada uno con su responsabilidad clara. El diagrama siguiente describe el modelo del almacén principal (PostgreSQL en RDS), donde reside la lógica relacional del dominio.

```
                       ┌─────────────────┐
                       │      User       │
                       │─────────────────│
                       │ id (PK)         │
                       │ username UK     │
                       │ email UK        │
                       │ password (bcrypt)│
                       │ status (enum)   │
                       │ avatarUrl       │
                       │ createdAt       │
                       │ lastSeen        │
                       └────────┬────────┘
                                │
            ┌───────────────────┼─────────────────────────┐
            │                   │                         │
            │ 1:N owner         │ 1:N member              │ 1:N sender / receiver
            ▼                   ▼                         ▼
   ┌───────────────┐   ┌────────────────┐         ┌──────────────────┐
   │     Group     │   │  GroupMember   │         │    Message       │
   │───────────────│   │────────────────│         │──────────────────│
   │ id (PK)       │   │ id (PK)        │         │ id (PK)          │
   │ name          │   │ user_id (FK)   │         │ content (TEXT)   │
   │ description   │   │ group_id (FK)  │         │ type (enum)      │
   │ avatarUrl     │   │ role (enum)    │         │ sender_id (FK)   │
   │ type (enum)   │   │ joinedAt       │         │ channel_id (FK?) │
   │ owner_id (FK) │   │ UK(user,group) │         │ receiver_id (FK?)│
   │ createdAt     │   └────────────────┘         │ file_id (FK?)    │
   └───────┬───────┘                              │ createdAt        │
           │                                      └────────┬─────────┘
           │ 1:N                                           │
           ▼                                               │ 1:N
   ┌────────────────┐                              ┌───────▼─────────┐
   │    Channel     │                              │  MessageStatus  │
   │────────────────│                              │─────────────────│
   │ id (PK)        │                              │ id (PK)         │
   │ name           │                              │ message_id (FK) │
   │ description    │                              │ user_id (FK)    │
   │ readOnly       │                              │ deliveredAt     │
   │ group_id (FK)  │                              │ readAt          │
   │ createdAt      │                              │ UK(msg, user)   │
   └────────────────┘                              └─────────────────┘

                       ┌──────────────────┐
                       │   FileMetadata   │
                       │──────────────────│
                       │ id (PK)          │
                       │ originalName     │
                       │ storedName UK    │
                       │ filePath         │
                       │ mimeType         │
                       │ size             │
                       │ uploadedBy (FK)  │
                       │ uploadedAt       │
                       └──────────────────┘
```


### 4.2. Descripción de entidades

**`User`.** Representa una cuenta de usuario. La contraseña se almacena con BCrypt (nunca en texto plano). El campo `status` mantiene una vista persistente del estado online/offline; nótese que esta es una vista de baja frecuencia, complementada por el almacén de presencia en H2 que mantiene el estado en tiempo real.

**`Group`.** Conjunto de usuarios organizado bajo un nombre y un tipo de visibilidad (`PUBLIC`, `PRIVATE`, `RESTRICTED`). Cada grupo tiene exactamente un dueño (`owner`) y cero o más canales internos.

**`GroupMember`.** Tabla de asociación entre `User` y `Group` con datos adicionales (rol y fecha de unión). Tiene una `UNIQUE CONSTRAINT` sobre `(user_id, group_id)` para impedir membresías duplicadas. El rol es enumerado (`OWNER`, `ADMIN`, `MEMBER`) y se usa para decisiones de autorización (por ejemplo, solo OWNER/ADMIN pueden agregar miembros nuevos).

**`Channel`.** Espacio de conversación dentro de un grupo. Tiene un flag `readOnly` que cuando es `true` impide a los miembros con rol MEMBER publicar mensajes (lo aplica el `MessageService` antes de persistir).

**`Message`.** Mensaje del chat. Su diseño tiene una particularidad importante: usa **una sola tabla con destino opcional dual**. El mensaje puede ser para un canal (`channel_id` no nulo, `receiver_id` nulo) o un mensaje directo (`receiver_id` no nulo, `channel_id` nulo), pero nunca ambos ni ninguno. Esa regla se enforza en código mediante un método `validateDestination()` invocado en `@PrePersist` y `@PreUpdate`. Esta decisión evita dos tablas paralelas casi idénticas a costa de aceptar que un campo siempre quedará nulo, y simplifica enormemente las queries de historial.

**`MessageStatus`.** Estado de entrega y lectura por destinatario. Para mensajes directos hay una sola fila; para mensajes de canal hay una fila por cada miembro del grupo distinto del emisor. Tiene un `UNIQUE CONSTRAINT` sobre `(message_id, user_id)` para garantizar la unicidad lógica del estado: cada par mensaje-usuario tiene exactamente una entrada. Se prefirió este patrón a una clave primaria compuesta porque facilita la generación automática de IDs y simplifica las relaciones JPA con auto-incremento.

**`FileMetadata`.** Metadata de un archivo subido al sistema. Es importante destacar que el contenido binario del archivo **no vive en esta tabla ni en PostgreSQL**: solo viven los metadatos (nombre original, nombre único de almacenamiento, MIME type, tamaño, ubicación, autor). El binario está en S3.

### 4.3. Justificación del almacenamiento distribuido

El sistema usa tres almacenes diferenciados, y eso no es accidente: cada uno está donde debe estar.

**PostgreSQL en RDS para datos relacionales.** El núcleo del modelo (usuarios, grupos, canales, mensajes, estados) tiene relaciones complejas, requiere transacciones ACID y debe soportar consultas de historial con joins. PostgreSQL es la opción correcta. Que esté en RDS y no en una instancia EC2 propia se justifica por las razones de la sección 3.3: backups, parches y disponibilidad gestionados por AWS.

**S3 para archivos binarios.** Guardar binarios grandes como `BLOB` en una base de datos relacional es un anti-patrón conocido (Kleppmann lo discute extensamente en *Designing Data-Intensive Applications*). Los binarios saturan el cache de páginas, hacen los backups innecesariamente lentos y costosos, y obligan a la base a escalar por una razón distinta a la lógica del negocio. La separación en S3 desacopla totalmente las dos preocupaciones: PostgreSQL se queda con los metadatos (`FileMetadata`), y S3 se hace cargo del binario con durabilidad de 11 nueves. La tabla `FileMetadata` guarda en `filePath` la *key* del objeto en S3, que es opaca para el caller — esto es deliberado y es lo que permite el patrón Strategy descrito en la sección 5 (almacenamiento local intercambiable con S3 sin cambios en `FileService`).

**H2 embebida para presencia.** El estado online/offline es información de altísima cadencia (un usuario puede pasar de online a offline varias veces por sesión) y baja durabilidad requerida (si se pierde, se recompone en el siguiente login). Almacenarla en RDS sería desperdiciar recursos. H2 embebida en memoria, dentro del propio proceso del `presence-service`, ofrece latencia mínima y semántica de volatilidad correcta. Esto materializa el patrón **Database per Service**: cada servicio elige el almacén que mejor se adapta a sus necesidades, sin compartir esquema con otros.

---

## 5. Comunicaciones remotas

Esta sección presenta los **tres tipos de comunicación remota** implementados, criterio central de la rúbrica del proyecto. Cada subsección describe el caso de uso, la implementación concreta en el código y las decisiones técnicas asociadas.

### 5.1. REST + JSON + JWT (síncrona externa)

**Caso de uso:** API pública del monolito consumida por clientes (frontend web, Postman, scripts, demo Swagger).

**Implementación.** Toda la API está versionada bajo el prefijo `/api/v1/*` y se expone con Spring Web MVC. Los controladores son delgados y delegan toda la lógica a la capa de servicios. La autenticación se hace con JWT firmado con HS256, validado por un `JwtFilter` propio que se inserta antes del filtro estándar de Spring Security. La sesión es completamente *stateless*: no hay `HttpSession`, cada request porta su propio token en el header `Authorization: Bearer <token>`.

La documentación se genera automáticamente con Springdoc OpenAPI (`springdoc-openapi-starter-webmvc-ui` 2.3.0) y se expone en `/swagger-ui.html`. El `OpenApiConfig` declara un security scheme `bearerAuth`, lo que habilita el botón "Authorize" en Swagger UI para pegar el token una sola vez y reutilizarlo en todas las llamadas.

**Endpoints principales:**

| Recurso | Método | Path | Descripción |
|---------|--------|------|-------------|
| Auth | POST | `/api/v1/auth/register` | Registro de usuario (público) |
| Auth | POST | `/api/v1/auth/login` | Login y emisión de JWT (público) |
| Auth | POST | `/api/v1/auth/logout` | Cierre de sesión y `setOffline` vía gRPC |
| Groups | POST | `/api/v1/groups` | Crear grupo |
| Groups | GET | `/api/v1/groups` | Listar mis grupos |
| Groups | GET | `/api/v1/groups/search?name=` | Buscar grupos públicos |
| Groups | GET | `/api/v1/groups/{id}` | Detalle de grupo |
| Groups | POST | `/api/v1/groups/{id}/join` | Unirse a grupo |
| Groups | POST | `/api/v1/groups/{id}/members` | Agregar miembro (admin/owner) |
| Channels | GET | `/api/v1/groups/{groupId}/channels` | Listar canales |
| Channels | POST | `/api/v1/groups/{groupId}/channels` | Crear canal |
| Messages | POST | `/api/v1/messages` | Enviar mensaje (canal o DM) |
| Messages | GET | `/api/v1/messages/channel/{id}` | Historial de canal |
| Messages | GET | `/api/v1/messages/direct/{userId}` | Historial DM |
| Files | POST | `/api/v1/files/upload` | Subir archivo |
| Files | GET | `/api/v1/files/{id}` | Descargar archivo |

> **`[Figura 3: Captura de Swagger UI mostrando todos los endpoints agrupados por controlador. Aleja: pantallazo de http://EC2_IP/swagger-ui.html con el botón Authorize visible y todos los recursos desplegados]`**

<img src="https://github.com/user-attachments/assets/ba0a7bbf-e3f4-444f-bbc0-618cc1b53dcf" 
     style="max-width: 100%; height: auto;" 
     alt="image">

<img src="https://github.com/user-attachments/assets/602f1a5d-480f-47e7-92d6-319aeaa0c648" 
     style="max-width: 100%; height: auto;" 
     alt="image">


**Manejo de errores.** Todas las excepciones de negocio (`RuntimeException`) se centralizan en un `GlobalExceptionHandler` con `@RestControllerAdvice`. El handler mapea mensajes específicos a códigos HTTP apropiados: errores de autorización a `403 Forbidden`, recursos no encontrados a `404 Not Found`, conflictos a `409 Conflict`, y validaciones fallidas a `400 Bad Request`. Esto evita que stack traces internos lleguen al cliente y centraliza la política de error en un solo punto.

### 5.2. gRPC + Protobuf (síncrona interna)

**Caso de uso:** El monolito consulta al `presence-service` antes de crear el `MessageStatus` de un mensaje directo, para decidir si marcar `deliveredAt` inmediatamente (receptor online → entrega instantánea) o dejarlo en `null` (receptor offline → entrega diferida).

**Contrato Protobuf.** El contrato vive en un archivo único `proto/presence.proto` compartido entre los dos proyectos Maven. Ambos `pom.xml` apuntan al mismo `protoSourceRoot` mediante `${project.basedir}/../proto`, y el `protobuf-maven-plugin` regenera el código Java en cada build. Esto garantiza que cliente y servidor siempre hablen el mismo contrato, sin necesidad de un schema registry externo.

```protobuf
syntax = "proto3";

package com.groupsapp.presence;

service PresenceService {
  rpc SetUserOnline   (PresenceRequest) returns (PresenceResponse);
  rpc SetUserOffline  (PresenceRequest) returns (PresenceResponse);
  rpc CheckUserPresence (PresenceRequest) returns (PresenceResponse);
}

message PresenceRequest {
  int64 user_id = 1;
}

message PresenceResponse {
  int64 user_id = 1;
  bool online = 2;
  int64 last_seen_unix_millis = 3;
}
```

**Lado servidor (presence-service).** Implementa los tres RPCs en una clase anotada con `@GrpcService` (de la librería `grpc-server-spring-boot-starter`). El servidor escucha en el puerto 9090 y persiste el estado en H2 embebida en memoria.

**Lado cliente (monolito).** El cliente se inyecta con la anotación `@GrpcClient("presence-service")` de `grpc-client-spring-boot-starter`. La clase `PresenceGrpcClient` encapsula las llamadas; el resto de los servicios del monolito no hablan gRPC directamente, sino que dependen de esta abstracción. La configuración del cliente se hace en `application.properties`:

```properties
grpc.client.presence-service.address=static://presence-service:9090
grpc.client.presence-service.negotiation-type=plaintext
```

**Caso de uso real en el código.** La integración más visible está en `MessageService.createMessageStatus()`. Para mensajes directos, el método consulta `presenceClient.checkPresence(receiverId)`. Si el receptor está online, se invoca `markAsDelivered()` y `deliveredAt` queda con timestamp; si está offline, `deliveredAt` queda nulo y será marcado posteriormente. Importante: la llamada gRPC está envuelta en un try/catch que asume offline si el `presence-service` está caído. Esto es una decisión de diseño deliberada: **el servicio de presencia no debe ser un punto de falla del envío de mensajes**. Si presence muere, los mensajes se siguen enviando, simplemente sin delivery instantáneo.

**Por qué gRPC y no otro REST interno.** gRPC con HTTP/2 y Protobuf ofrece tres ventajas frente a REST + JSON para comunicación entre servicios internos: (1) serialización binaria mucho más compacta y rápida que JSON; (2) contrato fuerte tipado que se valida en compilación, lo que elimina toda una clase de errores de integración; (3) HTTP/2 multiplexa múltiples llamadas sobre la misma conexión, reduciendo el handshake overhead. La desventaja —que el cliente tiene que generar stubs— se compensa porque el plugin de Maven lo hace automáticamente en cada build.

> **`[Figura 4: Captura de la prueba de login con activación de gRPC. Aleja: pantallazo del log del monolito mostrando "Calling presence-service setUserOnline for userId=X" justo después del login en Swagger]`**

<img src="https://github.com/user-attachments/assets/0dd408a2-1ca6-4204-9e59-dc8fdb50e761" 
     style="max-width: 100%; height: auto;" 
     alt="image">

<img src="https://github.com/user-attachments/assets/0abd5ce0-12ee-4dd1-b80c-0402528fa4c8" 
     style="max-width: 100%; height: auto;" 
     alt="image">

> **`[Figura 5: Captura del envío de mensaje a usuario offline. Aleja: pantallazo del response de POST /api/v1/messages mostrando deliveredAt = null para un destinatario offline]`**

<img src="https://github.com/user-attachments/assets/970b9ef6-63bb-47a7-98af-a447bd145d0a"
      style="max-width: 100%; height: auto;" 
     alt="image">

<img src="https://github.com/user-attachments/assets/20819f06-5aae-4b8b-a9bf-7e3b14ca1d8e"
      style="max-width: 100%; height: auto;" 
     alt="image">

> **`[Figura 6: Captura del envío de mensaje a usuario online. Aleja: mismo endpoint pero mostrando deliveredAt con timestamp para un destinatario online]`**

<img src="https://github.com/user-attachments/assets/c7f72750-3f4b-451b-8621-9909b07b6dfd"
      style="max-width: 100%; height: auto;" 
     alt="image">

<img src="https://github.com/user-attachments/assets/773d6cff-a7f0-4b50-bfa6-82ba8a77ce43"
      style="max-width: 100%; height: auto;" 
     alt="image">

### 5.3. Mensajería asíncrona con SQS (MOM)

**Caso de uso:** Cada vez que un usuario envía un mensaje exitoso, se publica un evento `message.created` en una cola SQS. Un consumidor independiente (`notifications-consumer` en Python) lee la cola con long polling y simula el envío de notificaciones push.

**Patrón Domain Events + Transactional Event Listener.** La publicación no se hace dentro de la transacción que persiste el mensaje, sino **después del commit**. Esto es crucial para evitar la inconsistencia más común de este tipo de integraciones: enviar un evento sobre algo que terminó haciendo rollback. La implementación usa la maquinaria nativa de Spring:

1. `MessageService.sendMessage()` persiste el mensaje y, **antes de retornar**, publica un evento de dominio interno (`MessageCreatedDomainEvent`) usando `ApplicationEventPublisher`.
2. Spring NO procesa el evento todavía porque el listener correspondiente está marcado con `@TransactionalEventListener(phase = AFTER_COMMIT)`.
3. Cuando el método sale y la transacción hace commit, Spring entonces dispara el evento al listener.
4. El listener (`MessageCreatedEventListener`) traduce el evento de dominio interno a un evento externo serializable (`MessageCreatedEvent`, con `eventVersion = "1.0"`) y delega al publisher.
5. `NotificationEventPublisher` serializa el evento a JSON con Jackson y lo envía a SQS con el `SqsClient` del AWS SDK v2.

```
Cliente ──REST──► MessageService.sendMessage()
                       │
                       ├─ persist Message + MessageStatus
                       ├─ eventPublisher.publishEvent(domainEvent)
                       └─ return DTO  ◄─── COMMIT aquí
                                              │
                                              ▼
                          [Spring procesa el listener]
                                              │
                                MessageCreatedEventListener
                                              │
                                NotificationEventPublisher
                                              │
                                              ▼
                                ┌────────────────────────┐
                                │  SQS: groupsapp-events │
                                └───────────┬────────────┘
                                            │ long polling
                                            ▼
                                notifications-consumer (Python)
                                            │
                                            ├─ process_event()
                                            └─ delete_message()  ◄── ack
```

> **`[Figura 7: Diagrama de secuencia del flujo MOM. En la versión final del informe se reemplazará por un diagrama gráfico equivalente]`**

**Esquema del evento.** El evento publicado a SQS es un JSON con campos versionados:

```json
{
  "eventType": "message.created",
  "eventVersion": "1.0",
  "occurredAt": "2026-04-25T22:11:33.812Z",
  "messageId": 1245,
  "senderId": 7,
  "senderUsername": "alejandra",
  "receiverId": 12,
  "channelId": null,
  "contentPreview": "hola, ¿cómo va el proyecto?"
}
```

El campo `eventVersion` es deliberado: en un sistema maduro, el contrato del evento se trataría como una API y los cambios incompatibles incrementarían la versión, permitiendo que productores y consumidores evolucionen de forma desacoplada.

**Lado consumidor (Python).** El `consumer.py` aplica las prácticas estándar de un cliente SQS bien hecho:

- **Long polling** con `WaitTimeSeconds=10`, lo que reduce drásticamente el costo y el ruido frente a short polling.
- **Acknowledgment explícito**: el mensaje se borra de la cola (`delete_message`) **solo si el procesamiento fue exitoso**. Si el procesamiento lanza excepción, el mensaje no se borra y SQS lo vuelve a entregar después del visibility timeout. Esto implementa **at-least-once delivery**.
- **Idempotencia**: el procesamiento solo escribe logs (simula push notifications), por lo que procesar el mismo evento dos veces no causa inconsistencia. En un sistema productivo real, el consumer mantendría un registro de `messageId` ya procesados para deduplicar.
- **Shutdown limpio**: maneja `SIGTERM` y `SIGINT` para terminar el loop sin perder mensajes en proceso.
- **Retry adaptativo**: el cliente boto3 está configurado con `retries={"max_attempts": 3, "mode": "adaptive"}`.

**Tradeoffs aceptados.** SQS estándar (no FIFO) no garantiza orden estricto de entrega ni exactamente-una-vez. Para el caso de uso (notificaciones push), eso es aceptable. El día que el sistema necesite garantías más fuertes (por ejemplo, eventos de facturación), la solución no es SQS estándar sino SQS FIFO con `MessageGroupId` y `MessageDeduplicationId`, o bien el patrón **Transactional Outbox** documentado en la sección 9.

> **`[Figura 8: Captura del contenedor del MOM corriendo. Aleja: pantallazo de docker ps en la EC2 mostrando los contenedores con groupsapp-notifications-consumer en estado healthy]`**

<img src="https://github.com/user-attachments/assets/55dfa13a-8ea1-4af8-916c-1c3c500d8397"
      style="max-width: 100%; height: auto;" 
     alt="image">

> **`[Figura 9: Captura de las pruebas del MOM. Aleja: pantallazo del log del consumer mostrando los eventos message.created procesados con el ícono 📢 PUSH SIMULATION]`**

<img src="https://github.com/user-attachments/assets/ccc0beb3-5e28-40b9-8ccc-10f289465288"
      style="max-width: 100%; height: auto;" 
     alt="image">

---

## 6. Otros aspectos del sistema distribuido

### 6.1. Servicio de configuración

La configuración de los tres servicios sigue una estrategia uniforme: **separación entre código y configuración mediante variables de entorno**, materializada en archivos de propiedades por perfil de Spring (`application.properties` y `application-aws.properties` en el monolito; `application.properties` único en el `presence-service`) y un archivo `.env` para Docker Compose.

El monolito declara dos perfiles:

- **`local`**: usado en desarrollo del estudiante, apunta a un PostgreSQL en contenedor, almacenamiento de archivos en disco local (`/tmp/uploads`) y SQS contra LocalStack.
- **`aws`**: usado en producción, apunta a RDS PostgreSQL, almacenamiento en S3 y SQS regional de AWS.

El cambio entre perfiles se hace exclusivamente con la variable `SPRING_PROFILES_ACTIVE`, que el `docker-compose` correspondiente inyecta. Ninguna credencial está hardcodeada en código fuente: todas se inyectan por variables de entorno, con el JWT secret y las credenciales de DB definidas en `.env`, y las credenciales AWS provistas automáticamente por el IAM Role de la instancia EC2 (`LabRole`).

**En producción real** se reemplazaría el `.env` por AWS Systems Manager Parameter Store o Secrets Manager, lo que permite rotación de credenciales sin redeploy y auditoría centralizada de accesos. El Learner Lab no permite usar Parameter Store, por lo que se documenta como evolución natural.

### 6.2. Servicio de nombres

Dentro de la red de Docker Compose, cada contenedor es alcanzable por su nombre de servicio (`postgres`, `presence-service`, `localstack`, `monolito`, etc.). Docker Compose crea automáticamente una red bridge dedicada y un resolver DNS interno que mapea los nombres a las IPs efímeras de los contenedores. Esto evita acoplar el código a IPs concretas y permite reiniciar contenedores sin reconfigurar nada.

Para los servicios externos (RDS, S3, SQS), AWS resuelve los endpoints públicos (por ejemplo, `database-1.xxxx.us-east-1.rds.amazonaws.com` o `sqs.us-east-1.amazonaws.com`) mediante DNS público estándar.

**En producción real** con múltiples instancias EC2 o detrás de un balanceador, se usaría Route 53 con zonas privadas para nombres internos estables, y registros tipo A/CNAME para los endpoints públicos. Service discovery más sofisticado (Consul, Eureka, etc.) se justifica únicamente cuando el sistema crece a docenas de servicios; para tres componentes activos, Docker DNS + Route 53 es suficiente.

### 6.3. Coordinación

La coordinación entre productores y consumidores la asume **el broker SQS**: actúa como punto de sincronización desacoplado, donde el productor publica sin saber quién consume y el consumidor lee sin saber quién produjo. Esta es la forma estándar de coordinación en arquitecturas event-driven y elimina la necesidad de coordinación punto-a-punto.

Para coordinación intra-servicio (transacciones), se confía en PostgreSQL: el `MessageService.sendMessage()` está anotado con `@Transactional`, lo que garantiza atomicidad sobre `Message` y `MessageStatus`. La publicación del evento queda fuera de la transacción gracias al `@TransactionalEventListener(phase = AFTER_COMMIT)`, lo que evita el problema clásico de "se publicó un evento sobre algo que hizo rollback".

**En sistemas más complejos** con múltiples servicios escribiendo en distintas bases de datos, se necesitaría un coordinador como etcd o ZooKeeper para leader election, distributed locks, o el patrón Saga para transacciones distribuidas. El proyecto actual no tiene ese nivel de complejidad y por tanto no los requiere.

### 6.4. Escalabilidad

El sistema actual corre en un único nodo EC2, lo que claramente no escala horizontalmente en su forma desplegada. Sin embargo, **la arquitectura está diseñada para escalar con cambios mínimos**, no por casualidad sino por las decisiones tomadas:

1. **El monolito es stateless**: no usa `HttpSession`, no guarda estado en memoria entre requests, y la autenticación es por JWT. Esto permite levantar N instancias del monolito detrás de un balanceador sin sticky sessions.
2. **La base de datos está externalizada en RDS**: agregar instancias del monolito no requiere mover la base de datos. RDS soporta read replicas para escalar lectura cuando sea necesario.
3. **El almacenamiento está externalizado en S3**: ninguna instancia del monolito guarda archivos localmente, por lo que pueden morir y nacer libremente.
4. **El consumidor SQS es horizontalmente escalable**: SQS distribuye mensajes entre todos los consumidores activos. Levantar dos, cinco o veinte `notifications-consumer` solo aumenta el throughput, sin coordinación adicional.
5. **El presence-service es stateless desde la perspectiva del cliente**: la H2 embebida es estado interno, pero los clientes solo hablan con él vía gRPC, lo que permite tener múltiples instancias detrás de un balanceador gRPC si fuera necesario (con la salvedad de que cada instancia tendría su propia visión de presencia, lo que en producción real obligaría a moverlo a un Redis compartido).

**El diagrama de evolución a producción** sería:

```
Internet
   │
   ▼
Application Load Balancer (multi-AZ)
   │
   ├──► EC2 #1 (monolito, presence, nginx) ─┐
   ├──► EC2 #2 (monolito, presence, nginx) ─┼──► RDS Multi-AZ (writer + reader)
   └──► EC2 #N (monolito, presence, nginx) ─┘
                                            └──► S3 (compartido)
                                            └──► SQS (compartida)

Auto Scaling Group de N consumidores notifications-consumer ──► SQS
```

Pasar a este diseño no requiere reescribir código: requiere un Terraform/CloudFormation distinto y configurar el ALB con health checks. Las decisiones de stateless y externalización ya están tomadas.

### 6.5. Pruebas

El proyecto incorpora tres niveles de pruebas:

**Pruebas unitarias** con JUnit 5 sobre las clases con lógica más crítica del monolito (`AuthService`, `MessageService`, `JwtUtil`). Se priorizó cobertura de casos de borde (login con credenciales inválidas, envío de mensaje a canal sin pertenecer al grupo, validación de destino dual en `Message`).

**Pruebas de integración** con una colección de Postman organizada por los cinco módulos principales (Auth, Groups, Channels, Messages, Files). La colección usa variables encadenadas: el response del `login` guarda el JWT en una variable de colección, y los siguientes requests lo usan automáticamente. Lo mismo con los IDs de grupo, canal y mensaje, lo que permite ejecutar el flujo completo end-to-end con un click.

**Pruebas de carga** con k6 contra el endpoint público. La sección 8 detalla los resultados.

> **`[Figura 10: Captura de la creación de un canal en un grupo. Aleja: pantallazo de Postman ejecutando POST /api/v1/groups/{id}/channels con el response 200 mostrando el canal creado]`**

<img src="https://github.com/user-attachments/assets/4c75aaa4-d0dd-494b-b5f6-e87c154c67a1"
      style="max-width: 100%; height: auto;" 
     alt="image">

> **`[Figura 11: Captura de confirmación de canales creados. Aleja: GET /api/v1/groups/{id}/channels mostrando varios canales en la respuesta]`**

<img src="https://github.com/user-attachments/assets/83f18c9d-9fc3-40a5-b2d2-50b0e57c09c3"
      style="max-width: 100%; height: auto;" 
     alt="image">

### 6.6. Seguridad

La capa de seguridad combina medidas a nivel de aplicación e infraestructura:

**A nivel de aplicación:**
- **Autenticación con JWT** firmado con HS256 y expiración de 24 horas. El secreto se inyecta por variable de entorno (`APP_JWT_SECRET`) y nunca aparece en el repositorio.
- **Hashing de contraseñas con BCrypt** mediante `BCryptPasswordEncoder` de Spring Security. La sal es automática por bcrypt, sin riesgo de salt reuse.
- **Validación de entrada** con `@Valid` y Jakarta Bean Validation en todos los DTOs. Errores de validación se mapean a HTTP 400 con detalle del campo.
- **Manejo centralizado de excepciones** que evita filtrar stack traces al cliente. Toda respuesta sigue el envoltorio uniforme `ApiResponse<T>`.
- **CORS controlado** explícitamente desde `SecurityConfig`, permitiendo solo orígenes conocidos.
- **Sesiones stateless**: `SessionCreationPolicy.STATELESS`, lo que elimina ataques de session fixation.

**A nivel de infraestructura:**
- **Security Group del RDS** que solo acepta conexiones desde el Security Group de la EC2 (no desde Internet, no desde 0.0.0.0/0).
- **Cifrado en reposo SSE-S3** activado en el bucket de archivos.
- **IAM Role de la EC2** (`LabRole`) sin credenciales AWS hardcodeadas en código ni en variables de entorno: el SDK las obtiene automáticamente del endpoint de metadata de la instancia.
- **Subnet privada para RDS**: la base de datos no tiene IP pública.

**Limitaciones reconocidas:**
- HTTP plano en lugar de HTTPS, ya discutido en 3.4. Mitigación: cualquier despliegue productivo requiere terminación TLS en el ALB o en Nginx con un certificado válido.
- Sin rate limiting a nivel de API. Mitigación: añadir `nginx-limit-req` o un WAF (AWS WAF) delante del balanceador.

### 6.7. Observabilidad

El monolito expone métricas mediante Spring Boot Actuator y la dependencia `micrometer-registry-prometheus`. El endpoint `/actuator/prometheus` está abierto y devuelve el formato estándar que Prometheus consume cada 15 segundos. Grafana se conecta a Prometheus como datasource y usa el dashboard público ID 19004 (Spring Boot Statistics), que cubre:

- Memoria JVM (heap, non-heap, Eden, Old, Survivor).
- Threads activos y daemon.
- CPU del proceso vs CPU del sistema.
- Pool de conexiones JDBC HikariCP (activas, idle, pendientes).
- Requests por endpoint con latencias p50, p95, p99.
- Códigos HTTP de respuesta agrupados.

Esto permite detectar regresiones de performance, fugas de memoria y saturación de recursos sin agregar instrumentación manual.

> **`[Figura 12: Captura del dashboard de Grafana mostrando métricas en vivo. Aleja: pantallazo del dashboard 19004 con tráfico real generado contra el monolito]`**

---

## 7. Despliegue

### 7.1. Arquitectura de despliegue en AWS

El sistema vive en una única región (`us-east-1`) bajo la cuenta del Learner Lab. Los recursos creados son:

- **EC2** `t3.small` con Amazon Linux 2023, 2 GB de RAM, 20 GB de EBS gp3, IAM Role `LabRole`.
- **Elastic IP** asociada a la EC2 para tener un punto de entrada estable.
- **RDS PostgreSQL** `db.t3.micro` Single-AZ en subnet privada.
- **S3 Bucket** `groupsapp-files-<accountId>` con cifrado SSE-S3 activado por defecto.
- **SQS Queue** `groupsapp-events` en la misma región.
- **ECR** con tres repositorios privados: `groupsapp-monolito`, `groupsapp-presence`, `groupsapp-notifications-consumer`.
- **Security Groups** segmentados: uno para la EC2 (abre 80 desde Internet, 22 desde IP del estudiante), otro para el RDS (solo acepta 5432 desde el SG de la EC2).

> **`[Figura 13: Captura de la consola de AWS EC2 mostrando la instancia corriendo con la Elastic IP asociada]`**

> **`[Figura 14: Captura de la consola de AWS RDS mostrando la base de datos en estado Available]`**

> **`[Figura 15: Captura de la consola de AWS S3 mostrando el bucket con el cifrado SSE-S3 habilitado]`**

> **`[Figura 16: Captura de la consola de AWS SQS mostrando la cola groupsapp-events con métricas de mensajes recibidos]`**

<img src="https://github.com/user-attachments/assets/f2ee2cb0-fcac-449f-bc85-9daf234cdc9c"
      style="max-width: 100%; height: auto;" 
     alt="image">

<img width="1225" height="631" alt="image" src="https://github.com/user-attachments/assets/f2ee2cb0-fcac-449f-bc85-9daf234cdc9c" />



### 7.2. Secuencia de despliegue

El flujo de despliegue es manual y reproducible, aunque no automatizado por CI/CD:

1. **Build local de las imágenes Docker** con un Dockerfile multi-stage por proyecto. La etapa de build usa `maven:3.9-eclipse-temurin-17` y la etapa de runtime usa `eclipse-temurin:17-jre-alpine` con un usuario no-root (`spring:spring`). El consumer Python usa `python:3.13-slim` con un usuario `app` no-root.
2. **Tag y push a ECR**, autenticando con `aws ecr get-login-password` y empujando las tres imágenes con su versión.
3. **SSH a la EC2** y `docker login` al registro ECR.
4. **Pull de las imágenes** desde ECR.
5. **`docker compose -f docker-compose.prod.yml up -d`** con el archivo de compose y el `.env` correspondientes presentes en la EC2.
6. **Verificación** mediante `docker ps` y `curl http://localhost/actuator/health`.

### 7.3. Limitaciones del Learner Lab y adaptaciones

El AWS Academy Learner Lab impone restricciones que condicionaron el diseño:

| Limitación | Adaptación realizada |
|------------|----------------------|
| Sesiones de 4 horas con credenciales rotativas | El despliegue se hace por SSH a la EC2 (que persiste entre sesiones) y se evita depender de credenciales locales para operación. |
| Sin IAM custom (solo `LabRole`) | El IAM Role de la EC2 ya tiene los permisos necesarios para S3 y SQS; no se necesita crear roles adicionales. |
| Sin Systems Manager Parameter Store | Las variables sensibles se cargan en `.env` en la EC2, con la limitación de seguridad asociada documentada como deuda técnica. |
| Sin CloudWatch como destino de logs | Los logs viven en `docker logs` y, por extensión, en el filesystem de la EC2. En producción real se enviarían a CloudWatch Logs vía driver de logging de Docker. |
| Sin SNS, sin Lambda, sin Route 53 | El sistema usa SQS como única primitiva de mensajería; no hay funciones serverless ni DNS gestionado. |
| Sin CloudFront | Los archivos servidos desde S3 pasan por la EC2 actualmente. En producción real se serviría con CloudFront delante del bucket. |

---

## 8. Pruebas

### 8.1. Pruebas unitarias

Se implementaron pruebas con JUnit 5 sobre las clases de servicio con lógica crítica:

- **`AuthService`**: registro con email duplicado, login con contraseña incorrecta, generación correcta del token JWT.
- **`MessageService`**: envío a canal sin pertenecer al grupo, envío a canal de solo lectura como MEMBER, validación de destino dual (no se puede enviar a canal y receptor a la vez), comportamiento ante presence-service caído.
- **`JwtUtil`**: token expirado, token con firma inválida, token bien formado.

> **`[Figura 17: Captura del resultado de mvn test mostrando todos los tests pasando]`**

### 8.2. Pruebas de integración con Postman

La colección Postman cubre los cinco módulos principales (Auth, Groups, Channels, Messages, Files) con flujos encadenados:

1. Registro de un usuario nuevo.
2. Login y captura automática del JWT.
3. Creación de un grupo.
4. Creación de un canal en ese grupo.
5. Envío de un mensaje al canal.
6. Subida de un archivo y envío como adjunto.
7. Consulta de historial.
8. Logout.

> **`[Figura 18: Captura de la colección Postman ejecutándose con todos los tests en verde]`**

> **`[Figura 19: Captura del runner de Postman mostrando la secuencia completa pasando exitosamente]`**

### 8.3. Pruebas de carga con k6

Se ejecutó una prueba de carga con k6 contra el endpoint principal, simulando 10 usuarios virtuales concurrentes durante 2 minutos. Los resultados medidos:

| Métrica | Valor |
|---------|-------|
| Throughput sostenido | ~278 requests/segundo (pico) |
| Latencia p95 | 54 ms |
| Iteraciones completadas | 16,722 |
| Usuarios virtuales | 10 |
| Duración | 2 minutos |

Estas pruebas evidencian que el sistema responde adecuadamente a carga moderada sin tuning específico. Para escenarios de producción, los siguientes pasos serían: (a) aumentar el tamaño de instancia EC2, (b) introducir un Application Load Balancer y un Auto Scaling Group, (c) habilitar read replicas en RDS para distribuir lectura, (d) instrumentar k6 con escenarios más complejos (ramp-up, pico, valle).

> **`[Figura 20: Captura del output de k6 mostrando las métricas de throughput y latencia]`**

### 8.4. Bugs encontrados durante las pruebas

Las pruebas de integración revelaron dos defectos que se documentan como evidencia de la utilidad del proceso de pruebas:

- **`GET /api/v1/files/{id}/info`** lanza error de sesión Hibernate por `LazyInitializationException` al serializar el campo `uploadedBy`. Causa probable: la sesión de Hibernate cierra antes de que Jackson resuelva la relación lazy. Solución prevista: cargar `uploadedBy` con un fetch join o exponer un DTO en lugar de la entidad.
- **`GET /api/v1/groups/search`** retorna 500 en algunos casos. Causa pendiente de investigación.

Estos defectos se documentan honestamente porque son **prueba de que las pruebas tienen valor**: si todo pasara siempre, sería razonable sospechar que las pruebas no cubren casos reales.

---

## 9. Conclusiones y trabajo futuro

### 9.1. Logros del proyecto

El proyecto entrega una aplicación de mensajería funcional desplegada en AWS, con los tres tipos de comunicación remota requeridos por la rúbrica implementados de forma genuina y no decorativa:

- **REST + JSON + JWT** para la API pública, con 25+ endpoints versionados, documentados con Swagger y protegidos con autenticación stateless.
- **gRPC + Protobuf** para comunicación inter-servicio, con un contrato compartido y un caso de uso real (decisión de `deliveredAt` en función de presencia).
- **Mensajería asíncrona con SQS** usando el patrón Domain Events + Transactional Event Listener, con productor en Java y consumidor en Python, demostrando políglotismo controlado.

El almacenamiento se distribuye correctamente entre tres tecnologías según la naturaleza de los datos: PostgreSQL para datos relacionales, S3 para binarios (vía patrón Strategy intercambiable con almacenamiento local), y H2 embebida para presencia volátil.

La arquitectura aplica principios sólidos de diseño: separación por capas, inyección por constructor, perfiles de Spring para entornos, manejo centralizado de errores, observabilidad con métricas estándar, y configuración externalizada vía variables de entorno.

### 9.2. Reflexiones honestas sobre tradeoffs

Cada decisión tomada tuvo un costo asumido conscientemente:

1. **RDS Single-AZ en lugar de Multi-AZ.** Justificado por el presupuesto del Learner Lab. Costo: punto único de fallo en la base de datos. En producción real, la migración a Multi-AZ es directa desde la consola de RDS.
2. **Una sola instancia EC2 en lugar de un cluster EKS.** Justificado por la restricción del profesor de "1 servidor" y por los 10 días de plazo. Costo: el sistema completo tiene un único punto de fallo. La arquitectura está preparada para escalar horizontalmente como se documentó en la sección 6.4.
3. **SQS estándar en lugar de Kafka o SQS FIFO.** Justificado por la simplicidad operativa y la naturaleza del caso de uso. Costo: no hay garantía de orden estricto ni exactly-once delivery. Para casos críticos como facturación, la migración a Kafka o a SQS FIFO con el patrón Transactional Outbox es una evolución natural.
4. **Observabilidad en la misma EC2 que la aplicación.** Prometheus y Grafana corren al lado del monolito. Costo: si la EC2 muere, también muere la observabilidad. En producción real se usaría Amazon Managed Prometheus + Amazon Managed Grafana.
5. **Despliegue manual sin CI/CD.** Justificado por el alcance académico del proyecto. Costo: la reproducibilidad depende de seguir los pasos documentados. La migración a GitHub Actions + ECR + un Deployment Script es una mejora natural.
6. **HTTP en lugar de HTTPS.** Justificado por la imposibilidad de obtener un certificado válido en el Learner Lab. Costo: el tráfico viaja en claro. En producción es obligatorio terminar TLS en el ALB con un certificado de ACM.
7. **Frontend no desplegado.** Se priorizó el backend por considerarse el componente con más valor técnico. La demo se hace vía Swagger UI público.

### 9.3. Trabajo futuro

Con más recursos y más tiempo, las evoluciones priorizadas serían:

- **Migración a EKS** con autoscaling horizontal de pods, manejado por un cluster compartido entre múltiples servicios.
- **CDN CloudFront delante del bucket S3** para servir archivos estáticos con cache global.
- **Cache Redis (ElastiCache)** para reducir presión sobre RDS en consultas frecuentes (lista de grupos del usuario, conteo de no leídos).
- **Patrón Transactional Outbox** para garantizar exactly-once delivery en eventos críticos sin perder atomicidad transaccional.
- **CI/CD con GitHub Actions**: pipeline de build, test, push a ECR y deploy a EC2 (o EKS) con un solo `git push` a `main`.
- **Migración a HTTPS** con un certificado de AWS Certificate Manager terminando en un Application Load Balancer.
- **Migración del estado de presencia a Redis compartido** para soportar múltiples instancias del `presence-service` con visión consistente.
- **Frontend desplegado** en Vercel o S3 + CloudFront, con CORS apropiado contra la API.
- **Telemetría distribuida con OpenTelemetry**: trazas que recorren REST → gRPC → SQS → consumer, con exportación a un backend tipo Tempo o Jaeger.

---

## 10. Referencias

### Documentación oficial

- AWS. *Amazon EC2 User Guide*. <https://docs.aws.amazon.com/ec2/>
- AWS. *Amazon RDS for PostgreSQL*. <https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/CHAP_PostgreSQL.html>
- AWS. *Amazon S3 Developer Guide*. <https://docs.aws.amazon.com/AmazonS3/latest/userguide/>
- AWS. *Amazon SQS Developer Guide*. <https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/>
- AWS. *AWS SDK for Java 2.x Developer Guide*. <https://docs.aws.amazon.com/sdk-for-java/latest/developer-guide/>
- Spring. *Spring Boot Reference Documentation, version 3.2*. <https://docs.spring.io/spring-boot/docs/3.2.x/reference/html/>
- Spring. *Spring Security Reference*. <https://docs.spring.io/spring-security/reference/>
- gRPC. *gRPC Java Documentation*. <https://grpc.io/docs/languages/java/>
- Google. *Protocol Buffers Documentation*. <https://protobuf.dev/>
- Springdoc. *springdoc-openapi v2 Documentation*. <https://springdoc.org/v2/>
- Micrometer. *Prometheus Registry Documentation*. <https://micrometer.io/docs/registry/prometheus>

### Libros y referencias de ingeniería

- Kleppmann, M. (2017). *Designing Data-Intensive Applications*. O'Reilly Media. (Capítulos sobre replicación, particionamiento, eventos, idempotencia y patrones de almacenamiento poliglota.)
- Richardson, C. (2018). *Microservices Patterns*. Manning Publications. (Patrones Database per Service, Domain Events, Transactional Outbox, Saga.)
- Newman, S. (2021). *Building Microservices, 2nd Edition*. O'Reilly Media. (Comunicación entre servicios, contract testing, despliegue.)
- Evans, E. (2003). *Domain-Driven Design: Tackling Complexity in the Heart of Software*. Addison-Wesley. (Patrón Domain Events.)

### Asistentes de IA utilizados durante el desarrollo

Durante el desarrollo del proyecto se utilizaron asistentes de inteligencia artificial como apoyo metodológico para tutoría interactiva, exploración de decisiones de arquitectura, revisión de código y redacción de documentación. Su uso se enmarca dentro de las prácticas académicas modernas de transparencia sobre herramientas:

- Anthropic. (2026). *Claude (modelo Opus 4.7)*. Sesiones de tutoría interactiva y revisión arquitectónica. <https://claude.ai/>
- OpenAI. (2026). *ChatGPT*. Consultas puntuales de sintaxis y patrones de código.

Las decisiones arquitectónicas, la implementación final del código y la redacción del informe son trabajo propio del equipo. Los asistentes se usaron como herramienta de aprendizaje y como interlocutores técnicos, no como autores.

---

*Fin del informe.*

