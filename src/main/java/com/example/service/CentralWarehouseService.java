package com.example.service;

import com.example.model.WarehouseData;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

@Slf4j
@Service
@RequiredArgsConstructor
public class CentralWarehouseService {
    private final ObjectMapper objectMapper = createObjectMapper();
    private final ConcurrentMap<String, WarehouseData> warehouseDataStore = new ConcurrentHashMap<>();
    private final KafkaTemplate<String, String> kafkaTemplate;
    
    private static ObjectMapper createObjectMapper() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        return mapper;
    }
    

    @KafkaListener(topics = "warehouse-wh-1-001", groupId = "central-system")
    public void handleViennaData(WarehouseData warehouseData) {
        processWarehouseData(warehouseData, "Wh1", "WH-1-001");
    }
    

    @KafkaListener(topics = "warehouse-wh-2-001", groupId = "central-system")
    public void handleMunichData(WarehouseData warehouseData) {
        processWarehouseData(warehouseData, "Wh2", "WH-2-001");
    }
    

    @KafkaListener(topics = "warehouse-wh-3-001", groupId = "central-system")
    public void handleZurichData(WarehouseData warehouseData) {
        processWarehouseData(warehouseData, "Wh3", "WH-3-001");
    }
    
    /**
     * Process incoming warehouse data - no manual JSON parsing needed!
     */
    private void processWarehouseData(WarehouseData warehouseData, String source, String warehouseId) {
        try {
            log.info("Central System: Received data from {} warehouse", source);
            
            // Store in memory for aggregation
            warehouseDataStore.put(warehouseData.getWarehouseId(), warehouseData);
            
            // Log to file for data integrity
            logWarehouseData(warehouseData);
            
            // Log to console
            log.info("Central System: Processed data from warehouse: {} (Products: {})", 
                warehouseData.getWarehouseId(), warehouseData.getProducts().size());
            
            // Send SUCCESS response back to warehouse via Kafka
            sendSuccessResponse(warehouseId);
            
        } catch (Exception e) {
            log.error("Central System: Error processing warehouse data from {}: {}", source, e.getMessage(), e);
        }
    }
    
    /**
     * Send SUCCESS response back to warehouse via Kafka topic
     */
    private void sendSuccessResponse(String warehouseId) {
        try {
            String responseTopicName = "response-" + warehouseId.toLowerCase();
            String successMessage = String.format("SUCCESS: Data received from warehouse %s at %s", 
                warehouseId, LocalDateTime.now().format(DateTimeFormatter.ISO_LOCAL_DATE_TIME));
            
            var res = kafkaTemplate.send(responseTopicName, warehouseId, successMessage);
            var resres = res.get(); // Wait for the send to complete
            log.info(resres.toString());
            // log.info("Central System: Sent SUCCESS response to {} via topic {}", warehouseId, responseTopicName);    
        } catch (Exception e) {
            log.error("Central System: Error sending SUCCESS response to {}: {}", warehouseId, e.getMessage());
        }
    }
    
    /**
     * Log warehouse data to file for data integrity
     */
    private void logWarehouseData(WarehouseData warehouseData) {
        try {
            String timestamp = LocalDateTime.now().format(DateTimeFormatter.ISO_LOCAL_DATE_TIME);
            String logFile = "warehouse-data.log";
            
            try (FileWriter fw = new FileWriter(logFile, true);
                 PrintWriter pw = new PrintWriter(fw)) {
                
                pw.println(String.format("[%s] CENTRAL SYSTEM: Received data from warehouse: %s", 
                    timestamp, warehouseData.getWarehouseId()));
                pw.println(String.format("Location: %s, Products: %d", 
                    warehouseData.getLocation(), warehouseData.getProducts().size()));
                pw.println("Data: " + objectMapper.writeValueAsString(warehouseData));
                pw.println("---");
                
            }
        } catch (IOException e) {
            log.error("Central System: Error writing to log file: {}", e.getMessage());
        }
    }
    
    /**
     * Get all warehouse data for reporting
     */
    public ConcurrentMap<String, WarehouseData> getAllWarehouseData() {
        return warehouseDataStore;
    }
    
    /**
     * Get specific warehouse data
     */
    public WarehouseData getWarehouseData(String warehouseId) {
        return warehouseDataStore.get(warehouseId);
    }
}