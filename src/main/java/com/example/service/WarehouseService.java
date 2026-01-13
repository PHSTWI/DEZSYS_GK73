package com.example.service;

import com.example.model.WarehouseData;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class WarehouseService {

    private final KafkaTemplate<String, WarehouseData> kafkaTemplate;
    
    /**
     * Send warehouse data to Kafka topic - automatic JSON serialization
     */
    public String sendWarehouseData(WarehouseData warehouseData) {
        try {
            // Create topic name based on warehouse ID
            String topicName = "warehouse-" + warehouseData.getWarehouseId().toLowerCase();
            
            // Send to Kafka - automatic JSON conversion!
            var res = kafkaTemplate.send(topicName, warehouseData.getWarehouseId(), warehouseData);
            var resres = res.get(); // Wait for the send to complete
            System.out.println("Sent message metadata: " + resres.toString());
            
            return "Data sent to topic: " + topicName;
            
        } catch (Exception e) {
            throw new RuntimeException("Failed to send warehouse data", e);
        }
    }
    
    /**
     * Send data to a specific topic
     */
    public String sendToTopic(String topicName, String key, WarehouseData data) {
        try {
            var res = kafkaTemplate.send(topicName, key, data);
            var resres = res.get(); // Wait for the send to complete
            System.out.println("Sent message metadata: " + resres.toString());
            
            return "Data sent to " + topicName;
        } catch (Exception e) {
            throw new RuntimeException("Failed to send data to topic: " + topicName, e);
        }
    }
}