package com.example.controller;

import com.example.model.WarehouseData;
import com.example.service.CentralWarehouseService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;

@RestController
@RequestMapping("/central")
@RequiredArgsConstructor
public class CentralController {

    private final CentralWarehouseService centralService;
    
    /**
     * Get all warehouse data - automatically handles JSON/XML based on Accept header
     */
    @GetMapping(value = "/warehouses", produces = {MediaType.APPLICATION_JSON_VALUE, MediaType.APPLICATION_XML_VALUE})
    public Map<String, Object> getAllWarehouses() {
        Collection<WarehouseData> warehouses = centralService.getAllWarehouseData().values();
        
        Map<String, Object> response = new HashMap<>();
        response.put("timestamp", java.time.LocalDateTime.now());
        response.put("totalWarehouses", warehouses.size());
        response.put("warehouses", warehouses);
        
        return response;
    }
    
    /**
     * Get specific warehouse data
     */
    @GetMapping("/warehouses/{warehouseId}")
    public WarehouseData getWarehouse(@PathVariable String warehouseId) {
        return centralService.getWarehouseData(warehouseId);
    }
    
    /**
     * Get inventory summary
     */
    @GetMapping("/summary")
    public Map<String, Object> getInventorySummary() {
        Collection<WarehouseData> warehouses = centralService.getAllWarehouseData().values();
        
        int totalWarehouses = warehouses.size();
        int totalProducts = warehouses.stream()
                .mapToInt(w -> w.getProducts().size())
                .sum();
        int totalQuantity = warehouses.stream()
                .flatMap(w -> w.getProducts().stream())
                .mapToInt(p -> p.getQuantity())
                .sum();
        double totalValue = warehouses.stream()
                .flatMap(w -> w.getProducts().stream())
                .mapToDouble(p -> p.getPrice() * p.getQuantity())
                .sum();
        
        Map<String, Object> summary = new HashMap<>();
        summary.put("timestamp", java.time.LocalDateTime.now());
        summary.put("totalWarehouses", totalWarehouses);
        summary.put("totalUniqueProducts", totalProducts);
        summary.put("totalInventoryQuantity", totalQuantity);
        summary.put("totalInventoryValue", Math.round(totalValue * 100.0) / 100.0);
        summary.put("warehouses", warehouses.stream()
                .map(w -> Map.of(
                    "warehouseId", w.getWarehouseId(),
                    "name", w.getWarehouseName(),
                    "location", w.getLocation(),
                    "productCount", w.getProducts().size(),
                    "lastUpdate", w.getTimestamp()
                ))
                .toList());
        
        return summary;
    }
}