package com.example.demo.biz.blocking.service.impl;

import com.skytouch.ejemplotaskskytouch.dto.domain.Product;
import com.skytouch.ejemplotaskskytouch.dto.sqs.ProductRequest;
import com.skytouch.ejemplotaskskytouch.dto.sqs.ProductResponse;
import com.skytouch.ejemplotaskskytouch.service.ProductService;
import com.skytouch.ejemplotaskskytouch.service.SQSService;
import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

@Service
@AllArgsConstructor
@Slf4j
public class ProductServiceImpl implements ProductService {

    private final SQSService sqsService;

    @Override
    public List<Product> getAll() {
        // Post request to SQS
        ProductRequest productRequest = new ProductRequest();
        try {
            ProductResponse productResponse = sqsService.sendAndReceive(productRequest);

            return productResponse.getList();
        } catch (ExecutionException e) {
            log.error("Error while sending request to SQS", e);
        } catch (InterruptedException e) {
            log.error("Interrupted waiting for response from SQS", e);
            Thread.currentThread().interrupt();
        } catch (TimeoutException e) {
            log.error("Timeout waiting for response from SQS", e);
        }

        return List.of();
    }

    @Override
    public Product save(Product product) {
        return null;
    }
}
