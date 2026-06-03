# Kafka Ring — Mensajes en cadena entre 4 computadoras

Cuatro computadoras, cada una con **su propio broker Kafka**, forman un anillo de mensajes.
PC1 crea un mensaje con el **timestamp** del momento de envío; cuando el mensaje regresa
tras pasar por PC2, PC3 y PC4, PC1 calcula cuánto tiempo tardó el recorrido completo.

```
  PC1 (JS)                PC2 (Python)            PC3 (Python)            PC4 (Python)
  ┌──────────┐            ┌──────────┐             ┌──────────┐            ┌──────────┐
  │ producer │──pc1-to-pc2──► relay  │──pc2-to-pc3──► relay  │──pc3-to-pc4──► relay  │
  │          │            └──────────┘             └──────────┘            │          │
  │ consumer │◄───────────────────────────────pc4-to-pc1───────────────────│          │
  └──────────┘                                                              └──────────┘
```

Regla: cada PC **consume de su propio broker** y **produce al broker de la siguiente**.

---

## Estructura de archivos

```
kafka/
├── producer.js       # PC1 — envía el mensaje con timestamp al Kafka de PC2
├── consumer.js       # PC1 — recibe el mensaje de vuelta y muestra la diferencia
├── package.json      # dependencia: kafkajs
└── otros/
    ├── pc2.py        # PC2 — recibe de PC1, reenvía a PC3
    ├── pc3.py        # PC3 — recibe de PC2, reenvía a PC4
    └── pc4.py        # PC4 — recibe de PC3, devuelve a PC1
```

---

## Requisitos

| PC | Lenguaje | Dependencia |
|----|----------|-------------|
| PC1 | Node.js 18+ | `npm install` (instala kafkajs) |
| PC2, PC3, PC4 | Python 3.9+ | `pip install confluent-kafka` |

Las 4 computadoras deben estar en la **misma red local** y tener Kafka corriendo en el **puerto 9092**.

---

## Paso 1 — Obtener las IPs

Cada PC necesita saber la IP de la siguiente. En **Windows**:

```powershell
ipconfig
```

Busca el adaptador activo (Wi-Fi o Ethernet) → **Dirección IPv4**. Atajo:

```powershell
(Get-NetIPAddress -AddressFamily IPv4 | Where-Object { $_.PrefixOrigin -ne 'WellKnown' }).IPAddress
```

En **Linux / macOS**:

```bash
hostname -I        # Linux
ipconfig getifaddr en0   # macOS Wi-Fi
```

Ejemplo de este proyecto:

| Computadora | IP ejemplo |
|-------------|------------|
| PC1         | `10.25.224.X` |
| PC2         | `10.25.224.Y` |
| PC3         | `10.25.224.Z` |
| PC4         | `10.25.224.W` |

---

## Paso 2 — Configurar las IPs en el código

**PC1** — edita [producer.js](../producer.js), línea 4:
```js
const PC2_IP = 'IP_DE_PC2';
```

**PC2** — edita `otros/pc2.py`, línea 4:
```python
PC3_IP = 'IP_DE_PC3'
```

**PC3** — edita `otros/pc3.py`, línea 4:
```python
PC4_IP = 'IP_DE_PC4'
```

**PC4** — edita `otros/pc4.py`, línea 4:
```python
PC1_IP = 'IP_DE_PC1'
```

---

## Paso 3 — Topics acordados

Todos deben usar los mismos nombres de topic:

| De → Hacia | Topic |
|------------|-------|
| PC1 → PC2  | `pc1-to-pc2` |
| PC2 → PC3  | `pc2-to-pc3` |
| PC3 → PC4  | `pc3-to-pc4` |
| PC4 → PC1  | `pc4-to-pc1` |

---

## Paso 4 — Configurar Kafka para conexiones externas

Por defecto Kafka solo escucha en `localhost`. Cada PC debe editar su
`config/server.properties` (o el equivalente KRaft):

```properties
listeners=PLAINTEXT://0.0.0.0:9092
advertised.listeners=PLAINTEXT://TU_IP:9092
```

Reemplaza `TU_IP` con la IP real de esa computadora y **reinicia Kafka**.

**Abrir el puerto 9092 en el firewall:**

Windows (PowerShell como Administrador):
```powershell
New-NetFirewallRule -DisplayName "Kafka 9092" -Direction Inbound -Protocol TCP -LocalPort 9092 -Action Allow
```

Linux:
```bash
sudo ufw allow 9092/tcp
```

Verifica conectividad desde otra PC: `ping IP_DE_PC2` y `telnet IP_DE_PC2 9092`.

---

## Paso 5 — Instalar dependencias

**PC1 (Node.js):**
```powershell
cd kafka
npm install
```

**PC2, PC3, PC4 (Python):**
```bash
pip install confluent-kafka
```

---

## Paso 6 — Orden de arranque

Arranca en este orden para que nadie espere mensajes sin que el siguiente esté listo:

```
1. PC4  →  python pc4.py
2. PC3  →  python pc3.py
3. PC2  →  python pc2.py
4. PC1  →  node consumer.js    (terminal 1)
           node producer.js    (terminal 2)
```

---

## Qué deberías ver

**PC1 (consumer.js):**
```
Esperando mensajes de PC4 en topic "pc4-to-pc1"...

Mensaje recibido de PC4
Timestamp enviado:  1748000000000
Timestamp actual:   1748000001234
Diferencia:         1234 ms
```

**PC1 (producer.js):**
```
Mensaje enviado al Kafka de PC2
Timestamp enviado: 1748000000000
```

**PC2, PC3, PC4:**
```
PC2 recibio: {"timestamp":1748000000000,"mensaje":"Hola desde PC1","from":"PC1"}
Mensaje reenviado a PC3
```

La **diferencia** muestra el tiempo de ida y vuelta completo por las 4 máquinas.

---

## Solución de problemas

**`ECONNREFUSED` al producir:** Kafka en la PC destino no acepta conexiones externas.
Revisa `advertised.listeners` y reinicia Kafka.

**`UNKNOWN_TOPIC_OR_PARTITION`:** El topic no existe aún. El consumer de PC1 lo crea
automáticamente; los scripts Python usan `auto.offset.reset: earliest`, así que se crean
solos al recibir el primer mensaje.

**No llegan mensajes:** confirma con `ping` que las PCs se ven en la red. Las redes Wi-Fi
públicas o de invitados suelen tener **AP isolation** que bloquea el tráfico entre clientes.
Usa una red doméstica o conecta por cable.

**Cambió la IP (DHCP):** vuelve a correr `ipconfig`, actualiza el código y reinicia.
