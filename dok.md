# Warehouse MOM Programm - Erklärung

## 📋 Überblick

Dies ist ein **Message Oriented Middleware (MOM)** System, das mehrere Lagerhäuser (Warehouses) mit einer Zentrale verbindet. Die Kommunikation erfolgt über **Apache Kafka** als Message Broker.

**Was macht das Programm:**
- 3 Lagerhäuser  senden regelmäßig ihre Bestandsdaten
- Die Zentrale empfängt und speichert diese Daten
- Der Benutzer kann über REST-API die aktuellen Bestände aller Lager abrufen

---

## 🚀 Wie man es startet

### Schritt 1: Apache Kafka starten

```bash
# Kafka muss auf localhost:9092 laufen
# Falls Docker: 
docker-compose up -d kafka

# Oder lokal heruntergeladen:
cd /opt/kafka
bin/kafka-server-start.sh config/server.properties
```

### Schritt 2: Kafka Topics erstellen (einmalig)

```bash
cd /opt/kafka

# Die 3 Warehouse Topics:
bin/kafka-topics.sh --create --topic warehouse-wh-1-001 --bootstrap-server localhost:9092
bin/kafka-topics.sh --create --topic warehouse-wh-2-001 --bootstrap-server localhost:9092
bin/kafka-topics.sh --create --topic warehouse-wh-3-001 --bootstrap-server localhost:9092

# Response Topics für Rückmeldungen:
bin/kafka-topics.sh --create --topic response-wh-1-001 --bootstrap-server localhost:9092
bin/kafka-topics.sh --create --topic response-wh-2-001 --bootstrap-server localhost:9092
bin/kafka-topics.sh --create --topic response-wh-3-001 --bootstrap-server localhost:9092
```

### Schritt 3: Spring Boot Applikation starten

```bash
# Im Projektverzeichnis:
./gradlew bootRun

# Oder mit Gradle Wrapper:
gradle bootRun
```

Die Applikation startet dann auf `http://localhost:8080`

---

## 📊 Programmfluss

### 1️⃣ **Startup Phase**
```
MessagingApplication.main()
  ↓
Spring Boot lädt die Applikation
  ↓
@EnableScheduling aktiviert zeitgesteuerte Prozesse
  ↓
Warehouse1, Warehouse2, Warehouse3 werden als @Component registriert
  ↓
CentralWarehouseService registriert sich als KafkaListener
```

### 2️⃣ **Regelmäßige Datenübertragung (automatisch)**

**Warehouse1 (1):** Sendet alle **45 Sekunden**
```
Warehouse1.sendInventoryData() 
  ↓ (@Scheduled(fixedRate=45000))
Erzeugt WarehouseData mit Produktdaten (Kekse, SEW, Kuchen, etc.)
  ↓
WarehouseService.sendWarehouseData()
  ↓
KafkaTemplate.send() → Topic "warehouse-wh-1-001"
  ↓
Nachricht im JSON-Format wird gesendet
```

**Warehouse2 & Warehouse3:** Senden in verschiedenen Abständen

### 3️⃣ **Zentrale empfängt Daten**

```
CentralWarehouseService @KafkaListener (Topics warehouse-wh-1-001, etc.)
  ↓
Wartet auf eingehende Messages
  ↓
Wenn Nachricht ankommt:
  - Speichert Daten im Memory (ConcurrentHashMap)
  - Loggt zu Datei (data_log.txt)
  - Schreibt auf Konsole
  ↓
Sendet SUCCESS-Response zurück an Warehouse via Kafka Topic "response-wh-X-001"
```

### 4️⃣ **Benutzer fragt REST-API ab**

```
GET http://localhost:8080/central/warehouses
  ↓
CentralController.getAllWarehouses()
  ↓
CentralWarehouseService.getAllWarehouseData()
  ↓
Gibt alle gespeicherten Lagerdaten als JSON/XML zurück
```

---

## 🔌 REST-API Endpoints

### 1. Alle Lager abrufen
```
GET /central/warehouses
→ Gibt alle Warehouse-Daten mit Produktbeständen
```

### 2. Spezifisches Lager abrufen
```
GET /central/warehouses/{warehouseId}
→ z.B. /central/warehouses/WH-1-001
```

### 3. Bestandszusammenfassung
```
GET /central/summary
→ Gibt Gesamtübersicht:
   - Anzahl Lager
   - Gesamtmenge Produkte
   - Gesamtbestand
   - Gesamtwert der Bestände
```

---

## 📦 Komponenten erklärt

| Datei | Funktion |
|-------|----------|
| **MessagingApplication.java** | Main-Entry Point, aktiviert Scheduling |
| **Warehouse1/2/3.java** | Simulieren 3 Lagerhäuser mit `@Scheduled` Tasks |
| **WarehouseService.java** | Sendet Daten via Kafka |
| **CentralWarehouseService.java** | Empfängt Daten, speichert sie, loggt sie |
| **CentralController.java** | REST-Endpoints für Abfragen |
| **WarehouseData.java** | Datenmodell (ID, Name, Location, Products) |
| **Product.java** | Datenmodell für Produkte |

---

## 🔄 Kafka Nachrichten-Format

**Warehouse sendet → Zentrale empfängt:**
```json
{
  "warehouseId": "WH-1-001",
  "warehouseName": "1. Warehouse",
  "location": "1, 3",
  "timestamp": "2026-01-13T10:30:45",
  "products": [
    {
      "productId": "P010",
      "productName": "Kekse",
      "category": "Essen",
      "quantity": 25,
      "price": 1250.00
    }
  ]
}
```

**Zentrale antwortet → Warehouse liest:**
```
SUCCESS: Data received from warehouse WH-1-001 at 2026-01-13T10:30:46
```

---

## 📝 Logs

**Warehouse logs:** Konsolen-Output wenn sie senden
```
1. Warehouse: Sending inventory data with 5 products
```

**Zentrale logs:** 
```
Central System: Received data from Wh1 warehouse
Central System: Processed data from warehouse: WH-1-001 (Products: 5)
```

**Datei-Log:** `data_log.txt` - Alle empfangenen Warehouse-Daten als JSON

---

## 🛠️ Konfiguration

**application.yml:**
- **Kafka Bootstrap Server:** localhost:9092
- **Consumer Group ID:** central-system
- **Serialisierung:** JSON (Jackson)

---

## 💡 Beispiel: Kompletter Ablauf

```
Zeit: 10:00:00 - Applikation startet
Zeit: 10:00:45 - Warehouse1 sendet Daten
                 → Topic warehouse-wh-1-001
                 → Zentrale empfängt
                 → Zentrale speichert + loggt
                 → Zentrale sendet SUCCESS zurück
                 → Warehouse1 liest SUCCESS

Zeit: 10:01:00 - Browser: GET /central/summary
                 → REST-API gibt aktuelle Daten zurück
                 → JSON mit allen 3 Warehouses

Zeit: 10:02:30 - Warehouse2 sendet Daten
                 → Selber Prozess wie Warehouse1

Zeit: 10:04:00 - Warehouse3 sendet Daten
                 → Selber Prozess wie Warehouse1
```

---

## ❓ Wichtige Details

**Asynchrone Kommunikation:**
- Warehouses warten nicht auf Zentrale (lose Kopplung)
- Messages werden in Kafka gepuffert
- Zentrale kann langsamer sein ohne Probleme

**Datenpersistierung:**
- Im Memory via ConcurrentHashMap
- Auf Datei via data_log.txt
- Bleibt bestehen bis Applikation stoppt

**Automatisierung:**
- `@Scheduled` Tasks laufen automatisch ohne UI-Interaktion
- `@KafkaListener` empfängt automatisch ohne Polling
