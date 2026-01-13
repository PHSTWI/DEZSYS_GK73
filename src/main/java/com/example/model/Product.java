package com.example.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class Product {
    private String productId;
    private String productName;
    private String category;
    private int quantity;
    private double price;
    private String unit; // e.g., "pieces", "kg", "liters"
}