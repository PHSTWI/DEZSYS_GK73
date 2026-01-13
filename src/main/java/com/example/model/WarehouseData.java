package com.example.model;

import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.AllArgsConstructor;

import java.time.LocalDateTime;
import java.util.List;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class WarehouseData {
    private String warehouseId;
    private String warehouseName;
    private String location;
    @Builder.Default
    private LocalDateTime timestamp = LocalDateTime.now();
    private List<Product> products;
    
    // Constructor with automatic timestamp for backwards compatibility
    public WarehouseData(String warehouseId, String warehouseName, String location, List<Product> products) {
        this.warehouseId = warehouseId;
        this.warehouseName = warehouseName;
        this.location = location;
        this.products = products;
        this.timestamp = LocalDateTime.now();
    }
}