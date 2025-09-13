## Proyecto: Ingesta QuickBooks -> Data Warehouse (Mage + Postgres)

### 1. Descripción general
Pipeline de ingesta batch (backfill + futuros incrementales) para extraer entidades de QuickBooks (Invoices, Customers, Items) usando Mage AI, almacenar el payload completo en un esquema `raw_data` de PostgreSQL y garantizar idempotencia mediante upsert (`ON CONFLICT (id) DO UPDATE`).

Objetivos clave:
- Trazabilidad total: almacenar el JSON completo (columna `payload` JSONB) por entidad.
- Metadatos obligatorios: `ingested_at_utc`, `extract_window_start_utc`, `extract_window_end_utc`, `page_number`, `page_size`, `request_payload`.
- Idempotencia: reejecuciones del mismo tramo no duplican filas.
- Observabilidad: logs con request/query, paginación y reintentos exponenciales.

### 2. Arquitectura (alto nivel)

```
               +--------------------+
               | QuickBooks Sandbox |
               |  (Invoices, etc.)  |
               +----------+---------+
                          ^  (HTTPS OAuth2 + Query API)
                          |
                  1. Pull (paginado, retry)
                          |
                  +-------+-------+
                  |   Mage AI     |
                  |  Pipelines    |
                  +-------+-------+
                          |
          2. DataFrame con payload + metadatos
                          |
                  +-------v-------+
                  |  Exportador   | 3. Upsert (ON CONFLICT)
                  +-------+-------+
                          |
                     +----v------------------+
                     |   PostgreSQL (DW)     |
                     |  Schema: raw_data     |
                     |  qb_invoices          |
                     |  qb_customers         |
                     |  qb_items             |
                     +----+------------------+
```

Componentes:
- `docker-compose.yml`: orquesta contenedores (mage, postgres, pgadmin).
- Mage: orquesta pipelines `qb_invoices_backfill`, `qb_customers_backfill`, `qb_items_backfill`.
- PostgreSQL: almacena tablas raw idempotentes.
- pgAdmin: monitoreo y consultas.


## 3. Levantamiento del proyecto
**Levantamiento inicial**
```powershell
docker compose build
docker compose up -d
docker compose ps
```

## 4. Gestión de secretos

**Secretos en Mage**
```
qb_client_id
qb_client_secret
qb_refresh_token
qb_realm_id
POSTGRES_USER
POSTGRES_PASSWORD
POSTGRES_HOST
POSTGRES_PORT
POSTGRES_DB
```

| Secreto | Propósito | Fuente | Rotación sugerida | Responsable | Notas |
|---------|-----------|--------|-------------------|-------------|-------|
| qb_client_id | OAuth2 Client ID QuickBooks | Intuit Developer App | 6-12 meses o al exponer | Owner Integración | Solo lectura en runtime |
| qb_client_secret | OAuth2 Client Secret | Intuit Developer App | Rotar junto al client_id | Owner Integración | No exponer en logs |
| qb_refresh_token | Obtener nuevos access tokens | Flujo OAuth2 | 90 días o antes de expirar | Owner Integración | Al rotar, actualizar inmediatamente |
| qb_realm_id | Identificador de la compañía | Intuit Dashboard | Estático | Finance/IT | Usado en queries API |
| POSTGRES_USER | Conexión DW | docker-compose/env | Rotar anual | DBA | Menor privilegio idealmente |
| POSTGRES_PASSWORD | Conexión DW | docker-compose/env | 90 días | DBA | Usar secreto en lugar de texto plano en prod |
| POSTGRES_HOST | Host/IP del servidor PostgreSQL | docker-compose/env | Estático | DevOps/DBA | Normalmente localhost en docker |
| POSTGRES_PORT | Puerto del servidor PostgreSQL | docker-compose/env | Estático | DevOps/DBA | Por defecto 5432 |
| POSTGRES_DB | Nombre de la base de datos | docker-compose/env | Estático | DBA | Database donde está raw_data schema |

## 5. Detalles de los pipelines

**Ejecución backfill**
1. Refresca token: bloque `qb_oauth` (se ejecuta automáticamente como upstream).
2. Ejecuta pipeline: seleccionar `qb_invoices_backfill` (o customers/items) y lanzar run con parámetros.
3. Verifica logs: confirma `Upsert ... OK` y conteo final > 0.

**Parámetros ejemplo (invoices)**
```json
{
        "fecha_inicio": "2025-09-01",
        "fecha_fin": "2025-09-11",
        "chunk_days": 30
}
```

### Pipelines implementados:
- `qb_invoices_backfill`
- `qb_customers_backfill`
- `qb_items_backfill`

| Entidad | Segmentación | Parámetros entrada | Paginación | Reintentos | Límite Query | Notas |
|---------|--------------|--------------------|------------|-----------|--------------|-------|
| Invoices | Ventanas de fecha + chunk_days (ej. 30-180 días) | `fecha_inicio`, `fecha_fin`, `chunk_days` | STARTPOSITION + MAXRESULTS (100) | Exponencial (1s *2^n hasta 5) | MAXRESULTS 100 | Minor version = 75 |
| Customers | Sin rango fechas (snapshot) | (sin parámetros) | Igual (100) | Igual | 100 | Ventana extracción = duración total |
| Items | Sin rango fechas (snapshot) | (sin parámetros) | Igual (100) | Igual | 100 | Igual customers |

Metadata generado por bloque ingest:
`id`, `payload`, `ingested_at_utc`, `extract_window_start_utc`, `extract_window_end_utc`, `page_number`, `page_size`, `request_payload`.

Flujo general (Invoices):
1. Valida parámetros y normaliza fechas (añade T00:00:00 si solo YYYY-MM-DD).
2. Loop por chunks de días -> per chunk loop de páginas (STARTPOSITION += page_size).
3. Reintentos con backoff exponencial (max 5) en errores HTTP / timeout.
4. Acumula arrays JSON y transforma a DataFrame enriquecido.
5. Exportador realiza upsert (JSONB) idempotente.

Runbook Operativo:
1. Confirmar secretos vigentes (`qb_refresh_token` válido).
2. Ejecutar pipeline en entorno controlado (no paralelo para misma entidad en mismo tramo temporal).
3. Verificar log final de exportador: `Upsert <entity> OK` y conteo > 0.
4. Validar en Postgres: `SELECT COUNT(*), COUNT(DISTINCT id) FROM raw_data.qb_<entity>;` (sin duplicados).
5. Registrar volumetría en checklist (fecha, entidad, rows). 
6. Para re-run de un tramo (solo Invoices) usar mismo rango fechas; no se duplican filas.


## 6. Trigger one-time
Usado para el backfill histórico inicial (especialmente `qb_invoices_backfill`).

Zona horaria operativa: UTC.
Conversión Ecuador (Guayaquil) ≈ UTC-5 (sin DST). Ejemplos:
| UTC | Guayaquil |
|-----|-----------|
| 2025-09-12 13:00:00Z | 2025-09-12 08:00:00 -05 |
| 2025-09-13 00:00:00Z | 2025-09-12 19:00:00 -05 |

Ejemplo de scheduling (Mage trigger manual):
```json
{
        "fecha_inicio": "2023-01-01",
        "fecha_fin": "2023-12-31",
        "chunk_days": 60
}
```

Política post-ejecución:
1. Validar conteos y ausencia de duplicados.
2. Deshabilitar el trigger histórico (para evitar re-runs no deseados) o reducir permisos.
3. Documentar en runbook la marca de finalización: timestamp UTC + filas totales.


#### 4.5 Esquema raw
Esquema: `raw_data`

Tablas: `qb_invoices`, `qb_customers`, `qb_items`

Columnas comunes (todas las tablas):
| Columna | Tipo | Descripción |
|---------|------|-------------|
| id | TEXT PK | Identificador único QuickBooks (string numérica) |
| payload | JSONB | JSON completo de la entidad (trazabilidad total) |
| ingested_at_utc | TIMESTAMPTZ | Timestamp único de la corrida (cuando se normaliza) |
| extract_window_start_utc | TIMESTAMPTZ | Inicio de la ventana de extracción (o inicio del proceso snapshot) |
| extract_window_end_utc | TIMESTAMPTZ | Fin de la ventana (o fin del request/página) |
| page_number | INT | Número de página (1..n) dentro de un chunk (o snapshot) |
| page_size | INT | Tamaño solicitado (QuickBooks: 100) |
| request_payload | TEXT | Query SQL-like enviada a la API (auditoría) |

Idempotencia:
- Implementada vía `INSERT ... ON CONFLICT (id) DO UPDATE`.
- Re-run sobre mismo tramo (misma ventana fechas para invoices, snapshot para otras) actualiza payload/metadata sin duplicar.


#### 4.6 Validaciones / Volumetría
Objetivo: asegurar completitud, unicidad, consistencia de metadatos y volumen esperado.

Validaciones base (aplicar por entidad):
```sql
-- 1. Conteo total
SELECT COUNT(*) AS rows_total FROM raw_data.qb_invoices;

```

Volumetría y estimación almacenamiento:
```sql
-- Tamaño total estimado tabla (requiere privilegios pg_catalog)
SELECT pg_size_pretty(pg_total_relation_size('raw_data.qb_invoices'));
```

#### 4.7 Troubleshooting
| Problema | Síntoma | Causa probable | Acción correctiva |
|----------|---------|----------------|-------------------|
| Auth falla (401) | `invalid_grant` en refresh | Refresh token expirado | Rotar `qb_refresh_token`, reintentar oauth block |
| Tabla final vacía | staging tenía filas pero final 0 | Merge no ejecutado / mal uso API Mage | Usar exportador psycopg2 directo o validar logs upsert |
| Duplicados | COUNT(*) > COUNT(DISTINCT id) | Se usó replace en vez de upsert | Confirmar ON CONFLICT y remover reemplazos |
| Timeouts API | RequestException tras varios reintentos | Latencia/QB throttle | Reducir chunk_days (invoices) o pausar entre páginas |
| Rate limit | 429 o mensajes de throttle | Exceso solicitudes seguidas | Implementar sleep incremental / retry after header |
| Timestamps inconsistentes | Ventana final fuera de rango | Formato incorrecto (Z faltante) | Asegurar ISO UTC con sufijo Z |
| search_path | SELECT sin esquema devuelve vacío | `search_path` no incluye raw_data | `SET search_path TO raw_data, public;` |
| Error `pg_typeof` | invalid input syntax for oid | Comparación errónea regtype vs texto | Remover `pg_typeof(payload) = 'jsonb'` |
| Payload nulo | Columnas metadata OK pero sin JSON | Serialización omitida | Usar `json.dumps(obj)` antes de DataFrame |
| Conexión Postgres rechazada | `could not connect` | Host/puerto variables env incorrectos | Verificar docker-compose y env Mage |


Ver logs de un contenedor:
```powershell
docker logs <container_mage> --tail 200
```

Reprocesar tramo específico (invoices):
1. Revisar rango fecha exacto usado antes.
2. Re-ejecutar con mismos parámetros.
3. Validar que conteo neto no cambia (solo updates).

---

# Checklist de aceptación (copiar en el README y marcar)
- [x] Mage y Postgres se comunican por nombre de servicio.
- [x] Todos los secretos (QBO y Postgres) están en Mage Secrets; no hay secretos en el repo/entorno expuesto.
- [x] Pipelines qb_<entidad>_backfill acepta fecha_inicio y fecha_fin (UTC) y segmenta el rango.
- [x] Trigger one-time configurado, ejecutado y luego deshabilitado/marcado como completado.
- [x] Esquema raw con tablas por entidad, payload completo y metadatos obligatorios.
- [x] Idempotencia verificada: reejecución de un tramo no genera duplicados.
- [x] Paginación y rate limits manejados y documentados.
- [ ] Volumetría y validaciones mínimas registradas y archivadas como evidencia.
- [x] Runbook de reanudación y reintentos disponible y seguido.
