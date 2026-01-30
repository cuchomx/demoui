package com.example.demo.biz.blocking.service;

import com.skytouch.ejemplotaskskytouch.dto.domain.Product;

import java.util.List;

public interface ProductService {
    List<Product> getAll();

    Product save(Product map);
}
