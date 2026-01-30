package com.example.demo.biz.blocking.sqs;

import com.skytouch.ejemplotaskskytouch.dto.domain.Product;
import lombok.Data;

import java.util.Collections;
import java.util.List;

@Data
public class ProductResponse {
    private String correlationId = "ABCD";

    public List<Product> getList() {
        return Collections.emptyList();
    }
}
