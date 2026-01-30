package com.example.demo.biz.blocking.controller;

import com.skytouch.ejemplotaskskytouch.dto.DomainMapper;
import com.skytouch.ejemplotaskskytouch.dto.modelapi.ProductDTO;
import com.skytouch.ejemplotaskskytouch.service.ProductService;
import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.stream.Collectors;

@RestController
@AllArgsConstructor
@RequestMapping("/v1/products")
@Slf4j
public class ProductsController {


    private final ProductService productService;


    @PostMapping
    public ResponseEntity<ProductDTO> saveProduct(ProductDTO product) {


        ProductDTO saved = DomainMapper.map(productService.save(DomainMapper.map(product)));
        return new ResponseEntity<>(saved, HttpStatus.OK);

    }

    @GetMapping
    public ResponseEntity<List<ProductDTO>> getAllProducts() {

        log.info("Get all products");

        List<ProductDTO> productsList = productService.getAll()
                .stream().map(DomainMapper::map).collect(Collectors.toList());

        log.info("Get all completed");

        return new ResponseEntity<>(productsList, HttpStatus.OK);

    }
}
