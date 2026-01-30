package com.example.demo.biz.blocking.service.impl;

import com.skytouch.ejemplotaskskytouch.dto.sqs.ProductRequest;
import com.skytouch.ejemplotaskskytouch.dto.sqs.ProductResponse;
import com.skytouch.ejemplotaskskytouch.service.SQSService;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

class ProductResponseWrapper {
    private ProductResponse productResponse;


    public ProductResponse getProductResponse() {
        return productResponse;
    }

    public void setProductResponse(ProductResponse productResponse) {
        this.productResponse = productResponse;
    }
}

@Service
@Slf4j
public class SQSServiceWithWaitImpl implements SQSService {


    private final Map<String, ProductResponseWrapper> productResponseMap = new ConcurrentHashMap<>();


    @PostConstruct
    public void startListener() {
        new Thread(new SQSListener(this)).start();
    }

    @Override
    public ProductResponse sendAndReceive(ProductRequest productRequest) throws ExecutionException, InterruptedException, TimeoutException {
        ProductResponseWrapper object = new ProductResponseWrapper();

        productResponseMap.put(productRequest.getCorrelationId(), object);

        log.info("Sent request to SQS");
        //send to SQS productRequest
        synchronized (object) {
            object.wait(10000);
        }

        return object.getProductResponse();
    }

    public void onResponseReceived(ProductResponse productResponse) {
        String correlationId = productResponse.getCorrelationId();

        if (productResponseMap.containsKey(correlationId)) {
            ProductResponseWrapper wrapper = productResponseMap.remove(correlationId);
            wrapper.setProductResponse(productResponse);
            synchronized (wrapper) {
                wrapper.notify();
            }
            log.info("Waking up thread waiting for {}", correlationId);
        } else {
            log.warn("Nothing waiting for Correlation id {}", correlationId);
        }
    }
}
