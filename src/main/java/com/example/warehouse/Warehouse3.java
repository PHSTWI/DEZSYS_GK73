package com.example.warehouse;

import com.example.model.Product;
import com.example.model.WarehouseData;
import com.example.service.WarehouseService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.List;
import java.util.Random;

@Slf4j
@Component
@RequiredArgsConstructor
public class Warehouse3 {
    
    private final WarehouseService warehouseService;
    private final Random random = new Random();
    
    /**
     * Send Munich warehouse data every 45 seconds (different interval to simulate real warehouses)
     */
    @Scheduled(fixedRate = 45000) // 45 seconds
    public void sendInventoryData() {
        try {
            List<Product> products = Arrays.asList(
                new Product("P030", "Banane", "Essen", 20 + random.nextInt(15), 1250.00,"m"),
                new Product("P031", "Yeti", "Auto", 250 + random.nextInt(100), 4.50,"m"),
                new Product("P032", "Döner", "Essen", 70 + random.nextInt(20), 150.75,"m"),
                new Product("P033", "Hammer", "Tool", 80 + random.nextInt(40), 25.00,"m"),
                new Product("P034", "Microwelle", "Tool", 35 + random.nextInt(25), 89.99,"m")
);
            
            WarehouseData warehouseData = new WarehouseData(
                "WH-3-001", 
                "3. Warehouse", 
                "3, 3", 
                products
            );
            
            log.info("3. Warehouse: Sending inventory data with {} products", products.size());
            warehouseService.sendWarehouseData(warehouseData);
            
        } catch (Exception e) {
            log.error("3. Warehouse: Error sending inventory data", e);
        }
    }

    @KafkaListener(topics = "response-wh-3-001", groupId = "warehouse-3")
    public void handleCentralResponse(String message) {
        log.info("3. Warehouse: Received response from central: {}", message);
        System.out.println("3. Warehouse: Received response from central: " + message);
    }
}